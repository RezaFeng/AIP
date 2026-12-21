# -*- coding: utf-8 -*-
"""沙箱纯计算资源契约（provision / execute / cancel / inspect / destroy）。"""

from __future__ import annotations
from collections.abc import Mapping
from dataclasses import dataclass
import time
from typing import Literal, Protocol, runtime_checkable
import app.services.sandbox.mounts as _sm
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
_State = Literal["running", "stopped", "unknown"]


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
    state: _State
    workspace_readonly: bool = False
    network_deny: bool = False
    provisioning_generation: int | None = None
    creation_marker: str | None = None
    has_persistent_workspace: bool = False
    cpus: float | None = None
    memory_mib: int | None = None
    skill_mount_hashes: tuple[tuple[str, str], ...] | None = None


def build_instance_status(
    instance_id: str, backend: str, state: _State, ro: bool, net: bool, ident: ProvisioningIdentity | None, plan: MountPlan | None
) -> ComputeInstanceStatus:
    gen, marker = (ident.generation, ident.creation_marker) if ident else (None, None)
    if plan is None:
        return ComputeInstanceStatus(instance_id, backend, state, ro, net, gen, marker)
    hashes, spec = tuple(sorted((f"skill_mount:{m.name}", m.content_hash) for m in plan.skill_mounts)), plan.resource_spec
    return ComputeInstanceStatus(instance_id, backend, state, ro, net, gen, marker, False, float(spec.cpus), int(spec.memory_mib), hashes)


def validate_exec_request(request: ComputeExecRequest) -> None:
    if request.timeout_seconds <= 0 or not isinstance(request.source, str) or not request.source.strip():
        raise ValueError("执行参数或待执行代码/命令无效")
    limits = {"python": (_sm.MAX_CODE_BYTES, "Python 代码不能超过 64 KiB"), "bash": (_sm.MAX_COMMAND_BYTES, "Bash 命令不能超过 16 KiB")}
    if (lim := limits.get(request.language)) is None:
        raise ValueError(f"不支持的计算执行语言：{request.language}")
    if len(request.source.encode("utf-8")) > lim[0]:
        raise ValueError(lim[1])


def make_exec_result(code: int, raw_out: str, raw_err: str, started: float) -> ComputeExecResult:
    out, out_tr = _sm.truncate_text(raw_out, _sm.MAX_STDOUT_BYTES)
    err, err_tr = _sm.truncate_text(raw_err, _sm.MAX_STDERR_BYTES)
    return ComputeExecResult(code, out, err, out_tr, err_tr, max(1, int((time.perf_counter() - started) * 1000)))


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
