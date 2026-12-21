# -*- coding: utf-8 -*-
"""沙箱纯计算资源契约（provision / execute / cancel / inspect / destroy）。"""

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
    exit_code: int
    stdout: str
    stderr: str
    stdout_truncated: bool
    stderr_truncated: bool
    duration_ms: int


SandboxExecResult = ComputeExecResult


@dataclass(frozen=True, slots=True)
class ComputeExecRequest:
    language: ComputeLanguage
    source: str
    cwd: str = "/workspace"
    timeout_seconds: int = 60
    env: Mapping[str, str] | None = None
    execution_id: str | None = None


@dataclass(frozen=True, slots=True)
class ComputeInstanceStatus:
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
    instance_id: str

    async def execute(self, request: ComputeExecRequest) -> ComputeExecResult: ...
    async def cancel(self, execution_id: str | None = None) -> bool: ...
    async def inspect(self) -> ComputeInstanceStatus: ...
    async def destroy(self) -> None: ...


@runtime_checkable
class ComputeBackend(Protocol):
    backend_name: str
    supports_background_commands: bool

    @property
    def capabilities(self) -> BackendCapabilities: ...
    async def provision(self, mount_plan: MountPlan, identity: ProvisioningIdentity | None = None, *, ttl_seconds: int = 1800) -> ComputeInstance: ...
    async def connect(
        self, instance_id: str, *, provisioned_contract: ProvisionedSandboxContract | None = None, mount_plan: MountPlan | None = None
    ) -> ComputeInstance | None: ...
    async def aclose(self) -> None: ...
