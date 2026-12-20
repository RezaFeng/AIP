# -*- coding: utf-8 -*-
"""沙箱纯计算资源契约（5 动作接口：provision / execute / cancel / inspect / destroy 与资源配置画像）。"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from typing import Literal, Protocol, runtime_checkable

from app.services.sandbox.mounts import (
    BackendCapabilities,
    MountPlan,
    ProvisionedSandboxContract as ProvisionedSandboxContract,
    ProvisioningIdentity,
    ResourceLimits as ResourceLimits,
    SandboxCommandTimeoutError as SandboxCommandTimeoutError,
    SandboxConfigurationError as SandboxConfigurationError,
    SandboxExecutionError as SandboxExecutionError,
    SandboxResourceSpec as SandboxResourceSpec,
    resolve_sandbox_resource_spec as resolve_sandbox_resource_spec,
)

ComputeLanguage = Literal["python", "bash"]


@dataclass(frozen=True, slots=True)
class ComputeExecResult:
    """单次计算执行结果。"""

    exit_code: int
    stdout: str
    stderr: str
    stdout_truncated: bool
    stderr_truncated: bool
    duration_ms: int


SandboxExecResult = ComputeExecResult


@dataclass(frozen=True, slots=True)
class ComputeExecRequest:
    """单次纯计算执行请求（仅携带计算动作参数，不耦合文件存储与快照语义）。"""

    language: ComputeLanguage
    source: str
    cwd: str = "/workspace"
    timeout_seconds: int = 60
    env: Mapping[str, str] | None = None
    execution_id: str | None = None


@dataclass(frozen=True, slots=True)
class ComputeInstanceStatus:
    """纯计算实例活性与隔离规格巡检快照（ComputeInstance.inspect() 返回值）。"""

    instance_id: str
    backend_name: str
    state: Literal["running", "stopped", "unknown"]
    workspace_readonly: bool = False
    network_deny: bool = False
    provisioning_generation: int | None = None
    creation_marker: str | None = None
    has_persistent_workspace: bool = False
    cpus: float | None = None
    memory_mib: int | None = None
    skill_mount_hashes: tuple[tuple[str, str], ...] | None = None


@runtime_checkable
class ComputeInstance(Protocol):
    """纯计算资源契约：仅暴露 execute / cancel / inspect / destroy 四个核心计算动作。"""

    instance_id: str

    async def execute(self, request: ComputeExecRequest) -> ComputeExecResult: ...

    async def cancel(self, execution_id: str | None = None) -> bool: ...

    async def inspect(self) -> ComputeInstanceStatus: ...

    async def destroy(self) -> None: ...


@runtime_checkable
class ComputeBackend(Protocol):
    """纯计算后端契约：以 provision(mount_plan, identity) -> ComputeInstance 为核心创建入口（共 5 个核心计算动作）。"""

    backend_name: str
    supports_background_commands: bool

    @property
    def capabilities(self) -> BackendCapabilities: ...

    async def provision(
        self,
        mount_plan: MountPlan,
        identity: ProvisioningIdentity | None = None,
        *,
        ttl_seconds: int = 1800,
    ) -> ComputeInstance: ...

    async def connect(
        self,
        instance_id: str,
        *,
        provisioned_contract: ProvisionedSandboxContract | None = None,
        mount_plan: MountPlan | None = None,
    ) -> ComputeInstance | None: ...

    async def aclose(self) -> None: ...
