# -*- coding: utf-8 -*-
"""验证沙箱默认宿主机网络策略、自定义隔离网络契约、bwrap 开关与工具描述。"""

from pathlib import Path
import tomllib

from opensandbox.models.sandboxes import NetworkPolicy
import yaml

from app.core.config import BaseConfig
from app.core.settings import AppSettings, CodeSandboxSettings
from app.services.sandbox.backends.bwrap import LocalBwrapComputeInstance, _BwrapMountState
from app.services.sandbox.backends.opensandbox import OpenSandboxBackend
from app.services.tools.builtin.code_execution import code_execution_tool
from app.services.tools.bindings import ToolContext
from tests.support.artifacts import StaticCodeSandbox
from tests.support.paths import REPO_ROOT


def test_sandbox_network_policy_defaults_to_follow_host_and_allows_strict_deny() -> None:
    """默认配置遵循宿主机网络策略（不下发拒绝策略），显式开启后返回 default_action=deny。"""
    assert CodeSandboxSettings().enable_network_deny_policy is False
    assert BaseConfig(_env_file=()).SANDBOX_NETWORK_DENY_DEFAULT is False

    follow_host = OpenSandboxBackend(CodeSandboxSettings(service_url="http://127.0.0.1:18090"))
    assert follow_host._network_policy() is None

    strict_deny = OpenSandboxBackend(
        CodeSandboxSettings(service_url="http://127.0.0.1:18090", enable_network_deny_policy=True)
    )
    policy = strict_deny._network_policy()
    assert isinstance(policy, NetworkPolicy)
    assert policy.default_action == "deny"
    assert policy.egress == []


def test_bwrap_unshare_net_tracks_network_deny_flag(tmp_path: Path) -> None:
    """bwrap 实例仅在 network_deny=True 时追加 --unshare-net，默认共享宿主机网络与 DNS。"""
    allow_root = tmp_path / "allow"
    allow_inst = LocalBwrapComputeInstance(
        "bwrap-allow",
        _BwrapMountState(
            scope_key="allow",
            root_dir=allow_root,
            workspace_dir=allow_root / "workspace",
            inputs_dir=allow_root / "input",
            skills_dir=allow_root / "skills",
            ctrl_dir=allow_root / "ctrl",
            skill_mounts={},
            workspace_readonly=False,
            network_deny=False,
            max_workspace_bytes=1024 * 1024,
            max_workspace_files=100,
            max_open_files=512,
            has_persistent_workspace=False,
        ),
        bwrap_bin="/usr/bin/bwrap",
        bwrap_mode="full",
        registry={},
    )
    allow_cmd, _ = allow_inst._wrap_command(["/bin/true"], cwd_inside="/workspace")
    assert "--unshare-net" not in allow_cmd
    assert "--unshare-pid" in allow_cmd

    deny_root = tmp_path / "deny"
    deny_inst = LocalBwrapComputeInstance(
        "bwrap-deny",
        _BwrapMountState(
            scope_key="deny",
            root_dir=deny_root,
            workspace_dir=deny_root / "workspace",
            inputs_dir=deny_root / "input",
            skills_dir=deny_root / "skills",
            ctrl_dir=deny_root / "ctrl",
            skill_mounts={},
            workspace_readonly=False,
            network_deny=True,
            max_workspace_bytes=1024 * 1024,
            max_workspace_files=100,
            max_open_files=512,
            has_persistent_workspace=False,
        ),
        bwrap_bin="/usr/bin/bwrap",
        bwrap_mode="full",
        registry={},
    )
    deny_cmd, _ = deny_inst._wrap_command(["/bin/true"], cwd_inside="/workspace")
    assert "--unshare-net" in deny_cmd


def test_compose_and_opensandbox_template_use_isolated_custom_sandbox_network() -> None:
    """Compose 声明独立 enable_icc=false 沙箱网络仅挂载至 sandbox 服务，OpenSandbox 模板默认指向该网络。"""
    compose = yaml.safe_load((REPO_ROOT / "docker" / "docker-compose.yml").read_text(encoding="utf-8"))
    networks = compose.get("networks") or {}
    sbx_net = networks.get("sandbox_egress")
    assert isinstance(sbx_net, dict)
    assert sbx_net.get("driver") == "bridge"
    assert (sbx_net.get("driver_opts") or {}).get("com.docker.network.bridge.enable_icc") == "false"

    services = compose.get("services") or {}
    assert "sandbox_egress" in (services["sandbox"].get("networks") or [])
    for svc_name in ("db", "redis", "rustfs", "migrate", "api", "worker"):
        assert "sandbox_egress" not in (services[svc_name].get("networks") or [])

    toml_cfg = tomllib.loads((REPO_ROOT / "docker" / "opensandbox.toml.example").read_text(encoding="utf-8"))
    assert toml_cfg["docker"]["network_mode"] == "y-point-sandbox"


def test_code_execution_tool_description_reflects_network_policy() -> None:
    """execute_python 工具描述随 enable_network_deny_policy 动态切换，避免误导模型。"""
    dummy_sessions = object()

    allow_settings = AppSettings(code_sandbox=CodeSandboxSettings(enable_network_deny_policy=False))
    allow_ctx = ToolContext(
        sessions=dummy_sessions,  # type: ignore[arg-type]
        run_id="r-allow",
        owner_id=1,
        lease_token="tok-allow",
        settings=allow_settings,
        sandbox_manager=StaticCodeSandbox([]).manager(settings=allow_settings),
    )
    allow_tool = code_execution_tool(allow_ctx)
    assert "无外网" not in (allow_tool.description or "")
    assert "宿主机网络" in (allow_tool.description or "")

    deny_settings = AppSettings(code_sandbox=CodeSandboxSettings(enable_network_deny_policy=True))
    deny_ctx = ToolContext(
        sessions=dummy_sessions,  # type: ignore[arg-type]
        run_id="r-deny",
        owner_id=1,
        lease_token="tok-deny",
        settings=deny_settings,
        sandbox_manager=StaticCodeSandbox([]).manager(settings=deny_settings),
    )
    deny_tool = code_execution_tool(deny_ctx)
    assert "无外网" in (deny_tool.description or "")
