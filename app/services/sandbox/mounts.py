# -*- coding: utf-8 -*-
"""沙箱挂载计划、工作区模式策略矩阵、节点亲和性契约与安全路径/归档工具。"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass, replace
import hashlib
import io
import os
from pathlib import Path
import shutil
import socket
import tarfile
from typing import Any, Literal

from app.core.enums.agent import (
    AgentWorkspaceMode as AgentWorkspaceMode,
    WorkspaceModeLiteral as WorkspaceModeLiteral,
    resolve_effective_workspace_mode as resolve_effective_workspace_mode,
)
from app.core.enums.run import RunCallFailure
from app.core.settings import CodeSandboxSettings

MAX_CODE_BYTES = 64 * 1024
MAX_COMMAND_BYTES = 16 * 1024
MAX_STDOUT_BYTES = 4 * 1024 * 1024
MAX_STDERR_BYTES = 512 * 1024
MAX_WORKSPACE_FILES = 5000
MAX_WORKSPACE_BYTES = 1024 * 1024 * 1024
MAX_WORKSPACE_TEXT_BYTES = 2 * 1024 * 1024
MAX_WORKSPACE_IMAGE_BYTES = 5 * 1024 * 1024


def scope_workspace_subpath(scope_key: str) -> str:
    """将任意会话 scope_key 映射为稳定、安全且无碰撞的持久化工作区子目录名。"""
    return f"ws-{hashlib.sha256(scope_key.encode('utf-8')).hexdigest()[:32]}"


def remove_tree(path: Path) -> None:
    def _make_writable(func, target_path, _exc) -> None:
        parent = Path(target_path).parent
        if parent.exists():
            os.chmod(parent, 0o700)
        if Path(target_path).exists():
            os.chmod(target_path, 0o700 if Path(target_path).is_dir() else 0o600)
        func(target_path)

    shutil.rmtree(path, onexc=_make_writable)


class SandboxExecutionError(ValueError):
    def __init__(self, failure_code: RunCallFailure, message: str) -> None:
        super().__init__(message)
        self.failure_code = failure_code


class SandboxConfigurationError(ValueError):
    pass


class WorkspaceVersionConflictError(ValueError):
    """工作区基础版本冲突（多进程或并发修改推进了已提交版本，拒绝静默覆盖）。"""

    def __init__(self, message: str, *, expected_version: int, actual_version: int) -> None:
        super().__init__(message)
        self.expected_version = expected_version
        self.actual_version = actual_version


class WorkspaceOutputConflictError(ValueError):
    """隔离子工作区显式提交输出至父工作区时检测到写写冲突（拒绝静默覆盖父工作区文件）。"""

    def __init__(self, message: str, *, conflict_paths: Sequence[str]) -> None:
        super().__init__(message)
        self.conflict_paths = tuple(conflict_paths)


class WorkspaceQuotaExceededError(ValueError):
    """工作区单批或累计文件数量/字节容量超过上限。"""

    pass


class WorkspaceUnrecoverableError(SandboxExecutionError):
    """持久化工作区在当前节点缺少本地卷且无可用恢复源，拒绝用空目录覆盖旧版本。"""

    def __init__(self, message: str) -> None:
        super().__init__(RunCallFailure.REMOTE_ERROR, message)


class WorkspaceDeliverableUnavailableError(SandboxExecutionError):
    """合并意图冻结的预期 READY 交付物缺失、过期或校验和失配（严禁按空交付误标 merged）。"""

    def __init__(
        self,
        message: str,
        *,
        missing_items: Sequence[Mapping[str, Any]] = (),
    ) -> None:
        super().__init__(RunCallFailure.REMOTE_ERROR, message)
        self.missing_items: tuple[dict[str, Any], ...] = tuple(dict(item) for item in missing_items)


class SandboxCommandTimeoutError(TimeoutError):
    """沙箱命令超时异常，携带已流式捕获的部分标准输出与错误输出。"""

    def __init__(self, message: str = "沙箱命令执行超时", *, stdout: str = "", stderr: str = "") -> None:
        super().__init__(message)
        self.stdout = stdout
        self.stderr = stderr


def current_sandbox_node_id() -> str:
    """返回当前工作节点的持久化卷亲和标识（优先 Y_POINT_NODE_ID，默认宿主机名）。"""
    explicit = os.environ.get("Y_POINT_NODE_ID", "").strip()
    if explicit:
        return explicit[:128]
    return (socket.gethostname() or "local-node")[:128]


def current_deployment_id(settings: CodeSandboxSettings | None = None) -> str:
    """返回当前部署的稳定归属标识（用于隔离同一远端控制面下不同部署的沙箱资源）。"""
    explicit = os.environ.get("Y_POINT_DEPLOYMENT_ID", "").strip()
    if explicit:
        cleaned = "".join(ch if ch.isalnum() or ch in "._-" else "-" for ch in explicit).strip("._-")
        if cleaned:
            return cleaned[:48]
    seed = (
        f"{settings.service_url.strip()}|{settings.storage_dir.strip()}|{settings.image.strip()}"
        if settings is not None
        else "y-point-default"
    )
    return f"yp-{hashlib.sha256(seed.encode('utf-8')).hexdigest()[:16]}"


def build_creation_marker(
    *,
    deployment_id: str,
    lease_id: int,
    generation: int,
    provisioning_token: str,
) -> str:
    """生成不可逆 SHA-256 创建归属摘要（透传至远端资源元数据，绝不暴露具备认证意义的原始令牌）。"""
    payload = f"{deployment_id}:{lease_id}:{generation}:{provisioning_token}".encode("utf-8")
    return hashlib.sha256(payload).hexdigest()[:32]


@dataclass(frozen=True, slots=True)
class ProvisioningIdentity:
    """单次沙箱创建尝试的唯一资源身份（贯穿预留、创建、激活、失败回滚与对账 GC）。"""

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


def normalize_workspace_relpath(raw_path: str, *, allow_root: bool = False, strip_prefix: bool = True) -> str:
    if not isinstance(raw_path, str):
        raise ValueError("path 必须为相对路径字符串")
    normalized = raw_path.strip()
    root_tokens = {"", ".", "/workspace", "/workspace/"} if strip_prefix else {"", "."}
    if normalized in root_tokens:
        if allow_root:
            return ""
        raise ValueError("path 不能为空，且不能指向工作区根目录")
    if strip_prefix and normalized.startswith("/workspace/"):
        normalized = normalized[len("/workspace/") :]
    if not normalized or normalized.startswith("/") or normalized.startswith("\\") or "\\" in normalized or "\x00" in normalized:
        raise ValueError("path 必须是合法的 /workspace 内相对路径")
    parts = [part for part in normalized.split("/") if part != ""]
    if not parts or any(part in {".", ".."} for part in parts):
        raise ValueError("path 不允许包含 . 或 .. 路径段")
    if any(part.startswith(".yp-") for part in parts):
        raise ValueError("path 不允许访问系统内部元数据文件")
    return "/".join(parts)


def normalize_input_relpath(raw_path: str, *, allow_root: bool = False, strip_prefix: bool = True) -> str:
    if not isinstance(raw_path, str):
        raise ValueError("path 必须为字符串")
    normalized = raw_path.strip()
    root_tokens = {"", ".", "/input", "/input/"} if strip_prefix else {"", "."}
    if normalized in root_tokens:
        if allow_root:
            return ""
        raise ValueError("path 不能为空，且不能指向 /input 根目录")
    if strip_prefix and normalized.startswith("/input/"):
        normalized = normalized[len("/input/") :]
    if not normalized or "/" in normalized or "\\" in normalized or "\x00" in normalized or normalized in {".", ".."} or normalized.startswith("."):
        raise ValueError("path 必须是合法的 /input 单级文件名")
    return normalized


def normalize_skill_relpath(raw_path: str, *, allow_root: bool = False, strip_prefix: bool = True) -> str:
    if not isinstance(raw_path, str):
        raise ValueError("path 必须为字符串")
    normalized = raw_path.strip()
    root_tokens = {"", ".", "/skills", "/skills/"} if strip_prefix else {"", "."}
    if normalized in root_tokens:
        if allow_root:
            return ""
        raise ValueError("path 不能为空，且不能指向 /skills 根目录")
    if strip_prefix and normalized.startswith("/skills/"):
        normalized = normalized[len("/skills/") :]
    if not normalized or normalized.startswith("/") or normalized.startswith("\\") or "\\" in normalized or "\x00" in normalized:
        raise ValueError("path 必须是合法的 /skills 内相对路径")
    parts = [part for part in normalized.split("/") if part != ""]
    if not parts or any(part in {".", ".."} or part.startswith(".") for part in parts):
        raise ValueError("path 不允许包含 .、.. 或隐藏路径段")
    return "/".join(parts)


@dataclass(frozen=True, slots=True)
class SandboxFileEntry:
    path: str
    byte_size: int
    mtime_ns: int = 0


def validate_sandbox_relpath(relative_path: str) -> str:
    return normalize_workspace_relpath(relative_path, allow_root=False, strip_prefix=False)


def validate_input_filename(raw_name: str) -> str:
    return normalize_input_relpath(raw_name, allow_root=False, strip_prefix=False)


def validate_skill_relpath(relative_path: str) -> str:
    return normalize_skill_relpath(relative_path, allow_root=False, strip_prefix=False)


def truncate_text(raw: str, max_bytes: int) -> tuple[str, bool]:
    encoded = raw.encode("utf-8", errors="replace")
    if len(encoded) <= max_bytes:
        return raw, False
    return encoded[:max_bytes].decode("utf-8", errors="replace"), True


def build_safe_tar_gz(files: dict[str, bytes]) -> bytes:
    buf = io.BytesIO()
    total = 0
    count = 0
    with tarfile.open(fileobj=buf, mode="w:gz") as archive:
        for rel_path, content in sorted(files.items()):
            clean = validate_sandbox_relpath(rel_path)
            count += 1
            total += len(content)
            if count > MAX_WORKSPACE_FILES or total > MAX_WORKSPACE_BYTES:
                raise ValueError("工作区快照超过文件数量或容量上限")
            info = tarfile.TarInfo(name=clean)
            info.size = len(content)
            info.mode = 0o644
            archive.addfile(info, io.BytesIO(content))
    return buf.getvalue()


def extract_safe_tar_gz(archive_bytes: bytes) -> dict[str, bytes]:
    extracted: dict[str, bytes] = {}
    if not archive_bytes:
        return extracted
    total = 0
    with tarfile.open(fileobj=io.BytesIO(archive_bytes), mode="r:gz") as archive:
        for member in archive.getmembers():
            if member.isdir():
                continue
            if not member.isfile() or member.issym() or member.islnk():
                raise ValueError(f"快照包含不允许的条目类型：{member.name}")
            raw_name = member.name
            while raw_name.startswith("./"):
                raw_name = raw_name[2:]
            if not raw_name or raw_name.startswith("/") or raw_name.startswith("\\"):
                raise ValueError(f"快照路径非法：{member.name}")
            clean = validate_sandbox_relpath(raw_name)
            if member.size < 0 or member.size > MAX_WORKSPACE_BYTES:
                raise ValueError(f"快照文件体积非法：{clean}")
            stream = archive.extractfile(member)
            if stream is None:
                continue
            data = stream.read(MAX_WORKSPACE_BYTES - total + 1)
            total += len(data)
            if len(extracted) + 1 > MAX_WORKSPACE_FILES or total > MAX_WORKSPACE_BYTES:
                raise ValueError("工作区快照超过安全恢复容量上限")
            extracted[clean] = data
    return extracted


@dataclass(frozen=True, slots=True)
class SandboxSkillMount:
    """只读 Skill CAS 目录挂载描述符（用于 OpenSandbox 原生 Volume / Bwrap --ro-bind 零拷贝挂载）。"""

    name: str
    content_hash: str
    host_dir: Path
    volume_sub_path: str


@dataclass(frozen=True, slots=True)
class SandboxResourceSpec:
    """离散沙箱资源规格（standard 走预热池，heavy 按需创建）。"""

    profile: str
    cpus: float
    memory_mib: int


WorkspaceRecoverySource = Literal["local_volume", "snapshot_blob", "parent_fork", "ephemeral"]


@dataclass(frozen=True, slots=True)
class WorkspaceModePolicy:
    """shared / isolated / readonly 三种工作区模式的兼容与能力矩阵项。"""

    mode: WorkspaceModeLiteral
    workspace_writable: bool
    isolated_from_parent: bool
    parent_sees_uncommitted: bool
    requires_explicit_commit: bool
    allows_write_tools: bool
    allows_shell_tools: bool
    allows_deliverable_publish: bool
    allowed_in_space_subagent: bool
    recommended_for: str


WORKSPACE_MODE_MATRIX: dict[WorkspaceModeLiteral, WorkspaceModePolicy] = {
    "shared": WorkspaceModePolicy(
        mode="shared",
        workspace_writable=True,
        isolated_from_parent=False,
        parent_sees_uncommitted=True,
        requires_explicit_commit=False,
        allows_write_tools=True,
        allows_shell_tools=True,
        allows_deliverable_publish=True,
        allowed_in_space_subagent=False,
        recommended_for="单人会话主运行或经范围审核的显式共享写入协作",
    ),
    "isolated": WorkspaceModePolicy(
        mode="isolated",
        workspace_writable=True,
        isolated_from_parent=True,
        parent_sees_uncommitted=False,
        requires_explicit_commit=True,
        allows_write_tools=True,
        allows_shell_tools=True,
        allows_deliverable_publish=True,
        allowed_in_space_subagent=True,
        recommended_for="生成型子任务、批处理每项唯一范围及协作空间任务",
    ),
    "readonly": WorkspaceModePolicy(
        mode="readonly",
        workspace_writable=False,
        isolated_from_parent=True,
        parent_sees_uncommitted=False,
        requires_explicit_commit=False,
        allows_write_tools=False,
        allows_shell_tools=False,
        allows_deliverable_publish=False,
        allowed_in_space_subagent=True,
        recommended_for="分析型、审阅型和只读检索子任务",
    ),
}


@dataclass(frozen=True, slots=True)
class MountEntry:
    """单个挂载点声明（源、目标、读写权限与容量约束）。"""

    name: Literal["workspace", "input", "skills", "tmp"]
    target: str
    source: str | None
    read_only: bool
    max_bytes: int | None = None
    max_files: int | None = None


MountSpec = MountEntry


@dataclass(frozen=True, slots=True)
class ResourceLimits:
    """沙箱计算与存储资源上限。"""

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
    """沙箱计算后端显式能力声明（缺失必需隔离能力时 fail-closed 拒绝，禁止签名探测悄悄降级）。"""

    backend_name: str
    supports_readonly_workspace: bool
    supports_readonly_input: bool
    supports_network_deny: bool
    supports_native_skill_mounts: bool
    supports_persistent_workspace_volumes: bool
    supports_background_commands: bool
    supports_pid_isolation: bool
    supports_resource_limits: bool
    supports_mount_plan: bool = True


@dataclass(frozen=True, slots=True)
class MountPlan:
    """单次 Attempt 的权威挂载计划与衍生工具授权决策（挂载与工具授权同源）。"""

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
    require_readonly_workspace_enforcement: bool
    require_readonly_input_enforcement: bool
    require_network_deny_enforcement: bool
    allow_workspace_write_tools: bool
    allow_shell_tools: bool
    allow_deliverable_publish: bool
    allow_background_commands: bool
    workspace_source_scope_key: str | None = None


@dataclass(frozen=True, slots=True)
class WorkspaceCommitResult:
    """工作区显式提交或受控写入推进后的不可变版本结果。"""

    version: int
    manifest_sha256: str
    output_paths: tuple[str, ...]
    node_id: str | None = None


@dataclass(frozen=True, slots=True)
class CommittedDeliverableBlob:
    """已提交不可变 READY 交付物快照描述符（隔离子工作区合并至父工作区的唯一内容真相源）。"""

    artifact_id: str
    source_path: str
    storage_key: str
    sha256: str
    byte_size: int


@dataclass(frozen=True, slots=True)
class FrozenExpectedDeliverable:
    """合并意图建账时冻结的不可变预期交付清单条目（用于恢复期缺失/过期/篡改 fail-closed 核验）。"""

    path: str
    artifact_id: str
    sha256: str
    byte_size: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "path": self.path,
            "artifact_id": self.artifact_id,
            "sha256": self.sha256,
            "byte_size": int(self.byte_size),
        }

    @classmethod
    def from_dict(cls, raw: Mapping[str, Any] | None) -> FrozenExpectedDeliverable | None:
        if not isinstance(raw, Mapping):
            return None
        path = str(raw.get("path") or "").strip()
        artifact_id = str(raw.get("artifact_id") or "").strip()
        sha256 = str(raw.get("sha256") or "").strip()
        try:
            byte_size = int(raw.get("byte_size") or 0)
        except (TypeError, ValueError):
            return None
        if not path or not artifact_id or not sha256 or byte_size <= 0:
            return None
        return cls(path=path, artifact_id=artifact_id, sha256=sha256, byte_size=byte_size)


@dataclass(frozen=True, slots=True)
class SandboxExecutionConstraints:
    """经授权能力求交收窄后的沙箱执行约束（唯一真相源，驱动 MountPlan、Settings 与 ComputeExecRequest）。"""

    timeout_seconds: int | None = None
    network_enabled: bool | None = None
    max_cpu_cores: float | None = None
    max_memory_mb: int | None = None
    workspace_mode: str | None = None


def intersect_sandbox_execution_constraints(
    base: SandboxExecutionConstraints | None,
    other: SandboxExecutionConstraints | None,
) -> SandboxExecutionConstraints | None:
    """对两组沙箱执行约束执行严格单调收窄交集（min 数值上限 / and 网络允许 / 只读优先工作区模式）。"""
    if base is None:
        return other
    if other is None:
        return base
    timeout_vals = [v for v in (base.timeout_seconds, other.timeout_seconds) if isinstance(v, int) and not isinstance(v, bool) and v > 0]
    timeout = min(timeout_vals) if timeout_vals else None
    if base.network_enabled is None:
        network = other.network_enabled
    elif other.network_enabled is None:
        network = base.network_enabled
    else:
        network = bool(base.network_enabled) and bool(other.network_enabled)
    cpu_vals = [float(v) for v in (base.max_cpu_cores, other.max_cpu_cores) if isinstance(v, (int, float)) and not isinstance(v, bool) and float(v) > 0]
    cpus = min(cpu_vals) if cpu_vals else None
    mem_vals = [int(v) for v in (base.max_memory_mb, other.max_memory_mb) if isinstance(v, int) and not isinstance(v, bool) and v > 0]
    mem = min(mem_vals) if mem_vals else None
    ws_mode: str | None = base.workspace_mode
    if other.workspace_mode is not None:
        ws_mode = (
            other.workspace_mode
            if ws_mode is None
            else resolve_effective_workspace_mode(ws_mode, delegation_workspace_mode=other.workspace_mode)
        )
    return SandboxExecutionConstraints(
        timeout_seconds=timeout,
        network_enabled=network,
        max_cpu_cores=cpus,
        max_memory_mb=mem,
        workspace_mode=ws_mode,
    )


def narrow_code_sandbox_settings(
    settings: CodeSandboxSettings,
    constraints: SandboxExecutionConstraints | None,
) -> CodeSandboxSettings:
    """将能力约束单调收窄叠加至 CodeSandboxSettings（仅允许收紧超时、禁网与计算资源，绝不放宽）。"""
    if constraints is None:
        return settings
    configured_network = not bool(settings.enable_network_deny_policy)
    effective_network = (
        configured_network and bool(constraints.network_enabled)
        if constraints.network_enabled is not None
        else configured_network
    )
    effective_network_deny = not effective_network
    configured_timeout = max(1, int(settings.timeout_seconds))
    effective_timeout = (
        min(configured_timeout, max(1, int(constraints.timeout_seconds)))
        if constraints.timeout_seconds is not None and int(constraints.timeout_seconds) > 0
        else configured_timeout
    )
    effective_cpus = (
        min(float(settings.cpus), float(constraints.max_cpu_cores))
        if constraints.max_cpu_cores is not None and float(constraints.max_cpu_cores) > 0
        else float(settings.cpus)
    )
    effective_heavy_cpus = (
        min(float(settings.heavy_cpus), float(constraints.max_cpu_cores))
        if constraints.max_cpu_cores is not None and float(constraints.max_cpu_cores) > 0
        else float(settings.heavy_cpus)
    )
    effective_memory_mib = (
        min(int(settings.memory_mib), int(constraints.max_memory_mb))
        if constraints.max_memory_mb is not None and int(constraints.max_memory_mb) > 0
        else int(settings.memory_mib)
    )
    effective_heavy_memory_mib = (
        min(int(settings.heavy_memory_mib), int(constraints.max_memory_mb))
        if constraints.max_memory_mb is not None and int(constraints.max_memory_mb) > 0
        else int(settings.heavy_memory_mib)
    )
    return replace(
        settings,
        enable_network_deny_policy=effective_network_deny,
        timeout_seconds=effective_timeout,
        cpus=effective_cpus,
        heavy_cpus=effective_heavy_cpus,
        memory_mib=effective_memory_mib,
        heavy_memory_mib=effective_heavy_memory_mib,
    )


@dataclass(frozen=True, slots=True)
class ProvisionedSandboxContract:
    """沙箱计算实例创建时固化的执行契约快照，用于句柄缓存与跨轮重连时的完整收紧核验。"""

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
        frozen_hashes = (
            tuple(sorted((str(k), str(v)) for k, v in skill_mount_hashes.items()))
            if skill_mount_hashes
            else ()
        )
        net_deny = (
            bool(require_network_deny)
            if require_network_deny is not None
            else bool(mount_plan.network_deny)
        )
        return cls(
            tenant_id=int(tenant_id),
            owner_id=int(owner_id),
            scope_key=str(scope_key),
            workspace_readonly=bool(workspace_readonly),
            network_deny=net_deny,
            cpus=float(mount_plan.resource_spec.cpus),
            memory_mib=int(mount_plan.resource_spec.memory_mib),
            skill_mount_hashes=frozen_hashes,
        )

    @classmethod
    def from_dict(cls, raw: Mapping[str, Any] | None) -> ProvisionedSandboxContract | None:
        if not isinstance(raw, Mapping):
            return None
        try:
            tenant_id = int(raw["tenant_id"])
            owner_id = int(raw["owner_id"])
            scope_key = str(raw["scope_key"] or "").strip()
            cpus = float(raw["cpus"])
            memory_mib = int(raw["memory_mib"])
        except (KeyError, TypeError, ValueError):
            return None
        if not scope_key or cpus <= 0 or memory_mib <= 0:
            return None
        raw_hashes = raw.get("skill_mount_hashes")
        frozen_hashes: tuple[tuple[str, str], ...] = ()
        if isinstance(raw_hashes, Mapping):
            frozen_hashes = tuple(sorted((str(k), str(v)) for k, v in raw_hashes.items()))
        return cls(
            tenant_id=tenant_id,
            owner_id=owner_id,
            scope_key=scope_key,
            workspace_readonly=bool(raw.get("workspace_readonly", False)),
            network_deny=bool(raw.get("network_deny", False)),
            cpus=cpus,
            memory_mib=memory_mib,
            skill_mount_hashes=frozen_hashes,
        )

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
        """校验已创建实例是否满足当前收紧后的执行契约（主体/隔离域/只读挂载/网络策略/CPU与内存上限收紧/重型档位升级）。"""
        if (
            self.tenant_id != required.tenant_id
            or self.owner_id != required.owner_id
            or self.scope_key != required.scope_key
        ):
            return False
        if self.workspace_readonly != required.workspace_readonly:
            return False
        if required.network_deny and not self.network_deny:
            return False
        cpu_ceiling = float(max_allowed_cpus) if max_allowed_cpus is not None and float(max_allowed_cpus) > 0 else required.cpus
        mem_ceiling = int(max_allowed_memory_mib) if max_allowed_memory_mib is not None and int(max_allowed_memory_mib) > 0 else required.memory_mib
        if self.cpus > cpu_ceiling + 1e-6 or self.memory_mib > mem_ceiling:
            return False
        if self.cpus + 1e-6 < required.cpus or self.memory_mib < required.memory_mib:
            return False
        if check_skill_mounts and self.skill_mount_hashes != required.skill_mount_hashes:
            return False
        return True


IsolatedWorkspaceMergeStatus = Literal["pending", "merging", "retryable", "pending_retry", "failed", "merged"]


def normalize_public_merge_status(raw_state: str) -> IsolatedWorkspaceMergeStatus:
    """将状态机内部 retryable/failed 状态规范化投影，兼容事件回执读取与状态机精确断言。"""
    cleaned = str(raw_state or "pending").strip().lower()
    if cleaned == "merged":
        return "merged"
    if cleaned == "merging":
        return "merging"
    if cleaned == "failed":
        return "failed"
    if cleaned in ("retryable", "pending_retry"):
        return "pending_retry"
    return "pending"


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
    """构造隔离子工作区父目录合并状态元数据（供 DELIVERY_COMPLETED 事件持久化与故障恢复重试）。"""
    normalized_conflicts = [
        [str(pair[0]), str(pair[1])]
        for pair in conflict_paths
        if len(pair) >= 2
    ]
    payload: dict[str, Any] = {
        "status": status,
        "state": "retryable" if status == "pending_retry" else status,
        "parent_run_id": parent_run_id,
        "checkpoint_id": checkpoint_id,
        "lease_epoch": int(lease_epoch) if lease_epoch is not None else None,
        "merged_paths": [str(p) for p in merged_paths],
        "conflict_paths": normalized_conflicts,
        "artifact_ids": [str(aid) for aid in artifact_ids],
        "declared_output_paths": [str(p) for p in declared_output_paths],
        "parent_version": int(parent_version) if parent_version is not None else None,
        "attempts": max(0, int(attempts)),
        "last_error": str(last_error)[:500] if last_error else None,
        "updated_at": updated_at,
    }
    if expected_deliverables is not None:
        payload["expected_deliverables"] = [dict(item) for item in expected_deliverables]
    return payload


@dataclass(frozen=True, slots=True)
class IsolatedWorkspaceCommitResult:
    """隔离子工作区经显式清单与冲突校验提交至父工作区的结果摘要。"""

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


def resolve_sandbox_resource_spec(
    settings: CodeSandboxSettings,
    *,
    input_bytes: int = 0,
) -> SandboxResourceSpec:
    """按 /input 体量选择标准/高配沙箱资源规格。"""
    use_heavy = settings.heavy_input_threshold_bytes > 0 and input_bytes >= settings.heavy_input_threshold_bytes
    if use_heavy:
        return SandboxResourceSpec(
            profile="heavy",
            cpus=max(float(settings.cpus), float(settings.heavy_cpus)),
            memory_mib=max(int(settings.memory_mib), int(settings.heavy_memory_mib)),
        )
    return SandboxResourceSpec(
        profile="standard",
        cpus=float(settings.cpus),
        memory_mib=int(settings.memory_mib),
    )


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
    """从有效授权与后端能力统一解析 MountPlan，使工具授权与底层挂载源自同一个决策。"""
    eff_mode = resolve_effective_workspace_mode(
        workspace_mode,
        delegation_workspace_mode=delegation_workspace_mode,
    )
    policy = WORKSPACE_MODE_MATRIX[eff_mode]
    resource_spec = resolve_sandbox_resource_spec(settings, input_bytes=input_bytes)
    sandbox_cap = max(1, int(settings.timeout_seconds))
    eff_timeout = (
        min(max(1, int(run_timeout_seconds)), sandbox_cap)
        if isinstance(run_timeout_seconds, int) and run_timeout_seconds > 0
        else sandbox_cap
    )
    network_deny = bool(settings.enable_network_deny_policy) if network_deny_override is None else bool(network_deny_override)
    persistent_volumes = bool(
        backend_capabilities.supports_persistent_workspace_volumes
        if backend_capabilities is not None
        else bool(settings.workspace_dir.strip())
    )
    if not persistent:
        recovery_source: WorkspaceRecoverySource = "ephemeral"
    elif persistent_volumes:
        recovery_source = "local_volume"
    elif has_parent_fork:
        recovery_source = "parent_fork"
    else:
        recovery_source = "snapshot_blob"

    allow_bg = bool(
        policy.allows_shell_tools
        and (
            backend_capabilities.supports_background_commands
            if backend_capabilities is not None
            else (settings.backend.strip().lower() != "bwrap" and bool(settings.service_url.strip()))
        )
    )
    resolved_node = node_affinity or (current_sandbox_node_id() if persistent_volumes else None)
    ws_source = workspace_source_scope_key or scope_key
    limits = ResourceLimits(
        cpus=resource_spec.cpus,
        memory_mib=resource_spec.memory_mib,
        timeout_seconds=eff_timeout,
        max_open_files=512,
        max_processes=256,
        max_workspace_bytes=max(1, int(settings.workspace_max_bytes)),
        max_workspace_files=max(1, int(settings.workspace_max_files)),
        max_input_bytes=max(1, int(settings.max_input_bytes)),
        tmp_max_bytes=min(max(64 * 1024 * 1024, int(settings.workspace_max_bytes)), 1024 * 1024 * 1024),
    )
    return MountPlan(
        tenant_id=int(tenant_id),
        scope_key=scope_key,
        workspace_mode=eff_mode,
        workspace_mount=MountEntry(
            name="workspace",
            target="/workspace",
            source=ws_source,
            read_only=not policy.workspace_writable,
            max_bytes=limits.max_workspace_bytes,
            max_files=limits.max_workspace_files,
        ),
        input_mount=MountEntry(
            name="input",
            target="/input",
            source=f"inputs:{scope_key}",
            read_only=True,
            max_bytes=limits.max_input_bytes,
        ),
        skills_mount=MountEntry(
            name="skills",
            target="/skills",
            source="skills:cas" if skill_mounts else None,
            read_only=True,
        ),
        tmp_mount=MountEntry(
            name="tmp",
            target="/tmp",
            source="tmpfs",
            read_only=False,
            max_bytes=limits.tmp_max_bytes,
        ),
        skill_mounts=tuple(skill_mounts),
        network_deny=network_deny,
        limits=limits,
        resource_spec=resource_spec,
        node_affinity=resolved_node,
        recovery_source=recovery_source,
        require_readonly_workspace_enforcement=not policy.workspace_writable,
        require_readonly_input_enforcement=True,
        require_network_deny_enforcement=network_deny,
        allow_workspace_write_tools=policy.allows_write_tools,
        allow_shell_tools=policy.allows_shell_tools,
        allow_deliverable_publish=policy.allows_deliverable_publish,
        allow_background_commands=allow_bg,
        workspace_source_scope_key=workspace_source_scope_key,
    )


def validate_mount_plan_against_capabilities(plan: MountPlan, capabilities: BackendCapabilities) -> None:
    """核验后端实际能力是否满足 MountPlan 声明的全部必需隔离约束，不满足时 fail-closed 拒绝。"""
    if not capabilities.supports_mount_plan:
        raise SandboxConfigurationError(f"沙箱后端 {capabilities.backend_name} 不支持受控 MountPlan，拒绝启动")
    if plan.require_readonly_workspace_enforcement and not capabilities.supports_readonly_workspace:
        raise SandboxConfigurationError(
            f"沙箱后端 {capabilities.backend_name} 无法提供只读 /workspace 隔离保证，拒绝降级为可写挂载"
        )
    if plan.require_readonly_input_enforcement and not capabilities.supports_readonly_input:
        raise SandboxConfigurationError(
            f"沙箱后端 {capabilities.backend_name} 无法提供只读 /input 隔离保证，拒绝启动"
        )
    if plan.require_network_deny_enforcement and not capabilities.supports_network_deny:
        raise SandboxConfigurationError(
            f"沙箱后端 {capabilities.backend_name} 无法满足无外网隔离约束（network_deny=True），拒绝启动"
        )
